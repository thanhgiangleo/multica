import { createRef } from "react";
import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { act, fireEvent, render, screen } from "@testing-library/react";
import { I18nProvider } from "@multica/core/i18n/react";
import type { UploadResult } from "@multica/core/hooks/use-file-upload";
import enCommon from "../../locales/en/common.json";
import enChat from "../../locales/en/chat.json";
import enEditor from "../../locales/en/editor.json";

// Uploads flow through the module-level coordinator, which calls
// `api.uploadFile(file, ctx, signal)` (MUL-5181 L2).
const mockApiUploadFile = vi.hoisted(() => vi.fn());
const notify = vi.hoisted(() => vi.fn());
vi.mock("sonner", () => ({ toast: { info: notify } }));

vi.mock("@multica/core/api", () => ({
  api: { uploadFile: mockApiUploadFile },
}));

/**
 * Draft isolation across a composer switch, driven through the REAL
 * ContentEditor — its real 100ms `onUpdate` debounce, its real dirty guard,
 * and its real `onUpdateRef`-resolves-to-latest-render behavior.
 *
 * chat-input.test.tsx mocks ContentEditor with an instant `onUpdate`, which
 * cannot see this class of bug at all: the hazard only exists in the window
 * between a keystroke and its debounce firing. So only Tiptap's primitive is
 * mocked here (as in editor/content-editor.test.tsx); everything from
 * ContentEditor upward is the real component.
 *
 * The bug being pinned (MUL-4864 review): one editor instance serves every
 * chat draft. Typing in session A arms a debounce; switching to session B
 * before it fires means the timer runs with B's `draftKey` in scope, filing
 * A's document into B's draft — breaking "existing sessions keep independent
 * drafts" and risking A's context being sent to B's agent.
 */

const editorState = vi.hoisted(() => ({
  isFocused: false,
  isDestroyed: false,
  markdown: "",
  uploadingNodes: [] as Array<{ attrs: { uploading?: boolean } }>,
}));
const editorInstance = vi.hoisted<{ current: unknown }>(() => ({ current: null }));
const onCreateFired = vi.hoisted(() => ({ value: false }));
const transactionListeners = vi.hoisted(() => ({ current: [] as Array<() => void> }));
const latestEditorOptions = vi.hoisted<{
  current?: { onUpdate?: (args: { editor: unknown }) => void };
}>(() => ({}));
const mockSetContent = vi.hoisted(() => vi.fn());

vi.mock("@tanstack/react-query", () => ({
  useQueryClient: () => ({}),
}));
// Captures what ContentEditor wires into its extensions. `onSubmitRef` is the
// Mod+Enter path — it bypasses the SubmitButton entirely, which is why the
// send guards live inside the handler and not only in the button's disabled
// state.
const capturedExtOptions = vi.hoisted<{
  current?: { onSubmitRef?: { current?: () => void } };
}>(() => ({}));
vi.mock("../../editor/extensions", () => ({
  createEditorExtensions: (options: { onSubmitRef?: { current?: () => void } }) => {
    capturedExtOptions.current = options;
    return [];
  },
}));
// Mirrors the real contract that matters here: `handler` is captured at CALL
// time (content-editor passes `onUploadFileRef.current` when the upload
// starts), and on completion the real implementation dispatches into the SAME
// editor instance — which is what fires onUpdate. Tests drive the document
// state explicitly via `beginUpload()`/`type()`.
vi.mock("../../editor/extensions/file-upload", async () => ({
  // Only the insert flow is stubbed; the paste-as-file tagging helpers are
  // plain module state the upload hook reads on every settle.
  ...(await vi.importActual<typeof import("../../editor/extensions/file-upload")>(
    "../../editor/extensions/file-upload",
  )),
  uploadAndInsertFile: async (
    _editor: unknown,
    file: File,
    handler: (f: File) => Promise<unknown>,
  ) => {
    await handler(file);
  },
}));
vi.mock("../../editor/utils/preprocess", () => ({
  preprocessMarkdown: (value: string) => value,
}));
vi.mock("../../editor/utils/repair-list-items", () => ({
  repairEmptyListItems: vi.fn(() => false),
}));
vi.mock("../../editor/bubble-menu", () => ({
  EditorBubbleMenu: () => null,
}));
vi.mock("../../editor/attachment-download-context", () => ({
  AttachmentDownloadProvider: ({ children }: { children: React.ReactNode }) => <>{children}</>,
}));

vi.mock("../../editor/use-open-attachment-link", () => ({
  useOpenAttachmentLink: () => ({ resolve: () => undefined, open: () => false, modal: null }),
}));

const mockDocs = new Map<string, object>();
function mockDoc(markdown: string) {
  let doc = mockDocs.get(markdown);
  if (!doc) {
    doc = {
      content: { size: 0 },
      toJSON: () => ({ markdown }),
      descendants: (cb: (node: { attrs: { uploading?: boolean } }) => boolean | void) => {
        for (const node of editorState.uploadingNodes) {
          if (cb(node) === false) break;
        }
      },
    };
    mockDocs.set(markdown, doc);
  }
  return doc;
}

vi.mock("@tiptap/react", () => ({
  useEditor: (options: {
    onCreate?: (args: { editor: unknown }) => void;
    onUpdate?: (args: { editor: unknown }) => void;
  }) => {
    latestEditorOptions.current = options;
    if (!editorInstance.current) {
      editorInstance.current = {
        get isFocused() {
          return editorState.isFocused;
        },
        get isDestroyed() {
          return editorState.isDestroyed;
        },
        commands: {
          focus: vi.fn(),
          blur: vi.fn(),
          clearContent: vi.fn(() => {
            editorState.markdown = "";
          }),
          setContent: mockSetContent,
          setTextSelection: vi.fn(),
        },
        getMarkdown: () => editorState.markdown,
        markdown: { serialize: (json: { markdown: string }) => json.markdown },
        on: (event: string, cb: () => void) => {
          if (event === "transaction") transactionListeners.current.push(cb);
        },
        off: (event: string, cb: () => void) => {
          if (event !== "transaction") return;
          transactionListeners.current = transactionListeners.current.filter((l) => l !== cb);
        },
        view: { dispatch: vi.fn() },
        state: {
          get tr() {
            return { __emptyTransaction: true };
          },
          // ProseMirror documents are immutable, and the editor caches
          // serialization per document: hand out a new one per content.
          get doc() {
            return mockDoc(editorState.markdown);
          },
          selection: { empty: true, from: 0, to: 0 },
        },
      };
    }
    if (!onCreateFired.value) {
      onCreateFired.value = true;
      options?.onCreate?.({ editor: editorInstance.current });
    }
    return editorInstance.current;
  },
  EditorContent: ({ className }: { className?: string }) => (
    <div className={className} data-testid="editor-content" />
  ),
}));

vi.mock("@multica/core/chat", () => {
  const state = {
    activeSessionId: null as string | null,
    selectedAgentId: "agent-1",
    inputDrafts: {} as Record<string, string>,
    inputDraftAttachments: {} as Record<string, unknown[]>,
    setInputDraft: vi.fn((key: string, value: string) => {
      state.inputDrafts[key] = value;
    }),
    setInputDraftAttachments: vi.fn(),
    addInputDraftAttachment: vi.fn(),
    appendToInputDraft: vi.fn(),
    addInputDraftUpload: vi.fn((key: string, upload: { clientUploadId: string }) => {
      const existing = state.inputDraftAttachments[key] ?? [];
      state.inputDraftAttachments[key] = [...existing, upload];
    }),
    settleInputDraftUpload: vi.fn(),
    failInputDraftUpload: vi.fn(),
    removeInputDraftUpload: vi.fn(),
    clearInputDraft: vi.fn(),
  };
  return {
    DRAFT_NEW_SESSION: "__new__",
    useChatStore: Object.assign(
      (selector?: (s: typeof state) => unknown) => (selector ? selector(state) : state),
      { getState: () => state },
    ),
  };
});

import { ChatInput, type ChatInputHandle } from "./chat-input";
import { useChatStore } from "@multica/core/chat";
import { useCommentDraftStore } from "@multica/core/issues/stores";

const TEST_RESOURCES = { en: { common: enCommon, chat: enChat, editor: enEditor } };

function makeUpload(id: string, filename: string): UploadResult {
  const link = `/api/attachments/${id}/download`;
  return {
    id,
    filename,
    workspace_id: "ws-1",
    issue_id: null,
    comment_id: null,
    chat_session_id: null,
    chat_message_id: null,
    uploader_type: "member",
    uploader_id: "user-1",
    url: link,
    download_url: link,
    markdown_url: link,
    content_type: "image/png",
    size_bytes: 1,
    created_at: new Date(0).toISOString(),
    markdownLink: link,
    link,
  };
}

function store() {
  return useChatStore.getState() as unknown as {
    activeSessionId: string | null;
    selectedAgentId: string;
    inputDrafts: Record<string, string>;
    inputDraftAttachments: Record<string, unknown[]>;
  };
}

function element(props: Partial<React.ComponentProps<typeof ChatInput>> = {}) {
  return (
    <I18nProvider locale="en" resources={TEST_RESOURCES}>
      <ChatInput onSend={vi.fn()} agentName="Multica" {...props} />
    </I18nProvider>
  );
}

/** ContentEditor publishes upload-queue flips off `editor.on("transaction")`,
 *  not off onUpdate — every insert/dispatch below is a transaction in the real
 *  editor, so the tests emit one too. */
function emitTransaction() {
  act(() => {
    for (const listener of [...transactionListeners.current]) listener();
  });
}

/** Put the editor in the state a live upload leaves it in: file-upload.ts
 *  inserts a blob placeholder node (attrs.uploading = true) via a transaction,
 *  so `hasUploadingNode` — and therefore Guard 0, `hasActiveUploads`, and the
 *  host's upload gate — all report an upload in flight. */
function beginUpload(markdown: string) {
  editorState.uploadingNodes = [{ attrs: { uploading: true } }];
  type(markdown);
  emitTransaction();
}

/** Simulate real typing: move the document, then fire the editor's own
 *  (debounced) onUpdate exactly as Tiptap would. */
function type(markdown: string) {
  editorState.markdown = markdown;
  act(() => {
    latestEditorOptions.current?.onUpdate?.({ editor: editorInstance.current });
  });
}

describe("ChatInput draft isolation across a composer switch (real debounce)", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    editorState.isFocused = true;
    editorState.isDestroyed = false;
    editorState.markdown = "";
    editorState.uploadingNodes = [];
    editorInstance.current = null;
    onCreateFired.value = false;
    latestEditorOptions.current = undefined;
    mockSetContent.mockClear();
    // Mirror Tiptap: setContent replaces the document, so `getMarkdown()`
    // (and the adopt path the switch now drives) sees the new draft.
    mockSetContent.mockImplementation((markdown: string) => {
      editorState.markdown = markdown;
    });
    notify.mockClear();
    const s = store();
    s.activeSessionId = null;
    s.selectedAgentId = "agent-1";
    s.inputDrafts = {};
    s.inputDraftAttachments = {};
    useCommentDraftStore.setState({ drafts: {} });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("checks the live project draft before cancelling a queued message", () => {
    const ref = createRef<ChatInputHandle>();
    const key = "project-workbench:p";
    render(element({ ref, draftKeyOverride: key }));
    const dom = screen.getByTestId("editor-content");
    dom.setAttribute("contenteditable", "true");
    dom.textContent = "just committed";
    expect(ref.current?.hasDraft()).toBe(true);
    dom.textContent = "";
    type("a");
    expect(store().inputDrafts[key]).toBeUndefined();
    act(() => { expect(ref.current?.hasDraft()).toBe(true); });
    type("");
    act(() => { expect(ref.current?.hasDraft()).toBe(false); });
    store().inputDraftAttachments[key] = [{ id: "file" }];
    expect(ref.current?.hasDraft()).toBe(true);
  });

  it("retries a deferred project restore even when typing and deleting within one debounce", () => {
    mockSetContent.mockImplementationOnce((markdown: string) => { editorState.markdown = markdown; });
    const key = "project-workbench:p";
    const applied = vi.fn();
    const offer = {
      draftKeyOverride: key,
      restoreDraftRequest: { id: "queued", sessionId: key, content: "original message" },
      onRestoreDraftApplied: applied,
      restoreDeferredMessage: "Finish the current draft",
    };
    const { rerender } = render(element({ draftKeyOverride: key }));
    type("a");
    rerender(element(offer));
    expect(editorState.markdown).toBe("a");
    expect(applied).not.toHaveBeenCalled();
    expect(store().inputDrafts[key]).toBe("a");
    rerender(element({ ...offer, restoreDraftRequest: { ...offer.restoreDraftRequest } }));
    expect(notify).toHaveBeenCalledExactlyOnceWith(offer.restoreDeferredMessage);
    type("");
    act(() => { vi.advanceTimersByTime(100); });
    expect(store().inputDrafts[key]).toBe("original message");
    expect(editorState.markdown).toBe("original message");
    expect(applied).toHaveBeenCalledTimes(1);
    act(() => { vi.advanceTimersByTime(200); });
    expect(store().inputDrafts[key]).toBe("original message");
  });

  it("defers a queued edit restore on normal Chat (no draftKeyOverride) during the 100ms debounce, then restores once cleared", () => {
    mockSetContent.mockImplementationOnce((markdown: string) => { editorState.markdown = markdown; });
    store().activeSessionId = "session-normal";
    const applied = vi.fn();
    const offer = {
      restoreDraftRequest: { id: "queued-normal", sessionId: "session-normal", content: "queued original" },
      onRestoreDraftApplied: applied,
      restoreDeferredMessage: "Finish the current draft",
    };
    const { rerender } = render(element());
    // User types while queued-edit cancel is in flight (still inside 100ms debounce).
    type("new typing");
    expect(store().inputDrafts["session-normal"]).toBeUndefined();

    rerender(element(offer));
    expect(applied).not.toHaveBeenCalled();
    expect(editorState.markdown).toBe("new typing");
    expect(store().inputDrafts["session-normal"]).toBe("new typing");
    expect(notify).toHaveBeenCalledExactlyOnceWith(offer.restoreDeferredMessage);

    // Clearing the typed text allows the original queued message to land once.
    type("");
    act(() => { vi.advanceTimersByTime(100); });
    expect(store().inputDrafts["session-normal"]).toBe("queued original");
    expect(editorState.markdown).toBe("queued original");
    expect(applied).toHaveBeenCalledTimes(1);
  });

  it("treats saved selection annotations as an active draft in hasDraft() and defers restore until cleared", () => {
    mockSetContent.mockImplementationOnce((markdown: string) => { editorState.markdown = markdown; });
    const ref = createRef<ChatInputHandle>();
    store().activeSessionId = "session-ann";
    const draftKey = "chat:session-ann" as const;
    useCommentDraftStore.getState().addAnnotation(draftKey, {
      id: "ann-1",
      sourceCommentId: "msg-1",
      sourceActorName: "Lambda",
      quote: "quoted text",
      note: "fix this",
      start: 0,
      prefix: "",
      suffix: "",
    });
    const annotationSlot = {
      draftKey,
      composer: undefined,
      editAnnotation: vi.fn(() => true),
    };
    const applied = vi.fn();
    const offer = {
      ref,
      annotations: annotationSlot,
      restoreDraftRequest: { id: "queued-ann", sessionId: "session-ann", content: "queued original" },
      onRestoreDraftApplied: applied,
      restoreDeferredMessage: "Finish the current draft",
    };

    const { rerender } = render(element({ ref, annotations: annotationSlot }));
    expect(ref.current?.hasDraft()).toBe(true);

    rerender(element(offer));
    expect(applied).not.toHaveBeenCalled();
    expect(store().inputDrafts["session-ann"]).toBeUndefined();
    expect(notify).toHaveBeenCalledExactlyOnceWith(offer.restoreDeferredMessage);

    // Removing the last saved annotation unblocks the deferred restore immediately.
    act(() => {
      useCommentDraftStore.getState().removeAnnotation(draftKey, "ann-1");
    });
    expect(store().inputDrafts["session-ann"]).toBe("queued original");
    expect(editorState.markdown).toBe("queued original");
    expect(applied).toHaveBeenCalledTimes(1);
    expect(ref.current?.hasDraft()).toBe(true);
  });

  it("preserves unflushed typing when a starter is clicked inside the debounce window", async () => {
    const onSend = vi.fn().mockResolvedValue(false);
    const { rerender } = render(element({ onSend }));
    type("unfinished local text");
    const prompt = "Review the release pull request.";

    rerender(element({ onSend, conversationStarterRequest: { id: 1, content: prompt } }));
    await act(async () => {});
    expect(onSend).not.toHaveBeenCalled();
    expect(editorState.markdown).toBe("unfinished local text");

    act(() => { vi.advanceTimersByTime(1000); });
    expect(store().inputDrafts["__new__"]).toBe("unfinished local text");
    expect(onSend).not.toHaveBeenCalled();
  });

  it("allows a starter after the user clears the draft before its debounce fires", async () => {
    mockSetContent.mockImplementationOnce((markdown: string) => {
      editorState.markdown = markdown;
    });
    const onSend = vi.fn().mockResolvedValue(false);
    const { rerender } = render(element({ onSend }));
    type("unfinished local text");
    act(() => { vi.advanceTimersByTime(1000); });
    expect(store().inputDrafts["__new__"]).toBe("unfinished local text");
    type("");
    const prompt = "Review the release pull request.";

    rerender(element({ onSend, conversationStarterRequest: { id: 1, content: prompt } }));
    await act(async () => {});
    expect(onSend).toHaveBeenCalledWith(prompt, undefined, expect.any(Function), [], { queue: false, preserveOrder: true });
    expect(store().inputDrafts["__new__"]).toBe(prompt);
  });

  it("files unflushed keystrokes under the session they were typed in, never the one switched to", () => {
    store().activeSessionId = "session-a";
    const { rerender } = render(element());

    // Typed in A. The debounce is armed but has NOT fired — this is the whole
    // hazard window.
    type("secret plan for agent A");
    expect(store().inputDrafts).toEqual({});

    // User clicks session B inside that window.
    store().activeSessionId = "session-b";
    rerender(element());

    // A's words belong to A.
    expect(store().inputDrafts["session-a"]).toBe("secret plan for agent A");
    // …and must never have reached B.
    expect(store().inputDrafts["session-b"]).toBeUndefined();

    // The armed timer must not resurrect the cross-write after the fact.
    act(() => {
      vi.advanceTimersByTime(1000);
    });
    expect(store().inputDrafts["session-b"]).toBeUndefined();
    expect(store().inputDrafts["session-a"]).toBe("secret plan for agent A");
  });

  it("loads the incoming session's own draft instead of leaving the old document on screen", () => {
    store().activeSessionId = "session-a";
    store().inputDrafts["session-b"] = "B's own words";
    const { rerender } = render(element());

    type("A's unflushed words");
    store().activeSessionId = "session-b";
    rerender(element());

    // The dirty guard would have suppressed this sync; flushing clears the
    // dirt, so B's draft actually loads.
    expect(mockSetContent).toHaveBeenCalled();
  });

  it("keeps a New Chat draft intact when only the agent changes", () => {
    // The MUL-4864 headline behavior, verified through the real debounce:
    // switching agent does not move draftKey, so there is nothing to flush and
    // nothing to lose.
    const { rerender } = render(element());
    type("half a thought");

    store().selectedAgentId = "agent-2";
    rerender(element());

    act(() => {
      vi.advanceTimersByTime(1000);
    });
    // One slot, holding the text, still the New Chat slot.
    expect(store().inputDrafts).toEqual({ __new__: "half a thought" });
  });

  // An in-flight upload used to PIN the editor to the source document: Guard 0
  // in ContentEditor refuses to setContent over an `uploading` node (doing so
  // strands the upload's finalize and the file vanishes), so chat-input
  // deferred the draft switch until the upload settled. For a chunked upload
  // of a large file that is minutes of the source session's compose box — and
  // its upload row — showing on an unrelated session. The upload does not
  // actually need the document: its record lives in the source draft's store,
  // and a settle that can no longer find its node writes the finished markdown
  // back into that draft's body. So the switch now adopts the target
  // immediately, over the uploading node, and every byte the instance
  // produced before that belongs to the source key.
  //
  // `useUploadGate` does NOT cover this: it gates submit, not session/agent
  // navigation (use-chat-controller.ts handleSelectSession has no upload check).
  describe("with an upload in flight", () => {
    it("adopts the target draft immediately, filing the source document under the source", () => {
      store().activeSessionId = "session-a";
      store().inputDrafts["session-b"] = "B's own words";
      const { rerender } = render(element());

      beginUpload("look at this ![](blob:local-preview)");

      // User clicks session B while the upload is still running.
      mockSetContent.mockClear();
      store().activeSessionId = "session-b";
      rerender(element());

      // B is on screen right away — no pin until the transfer ends.
      expect(mockSetContent).toHaveBeenCalledWith(
        "B's own words",
        expect.anything(),
      );
      expect(editorState.markdown).toBe("B's own words");
      // A's in-flight document was flushed into A's draft, never B's.
      expect(store().inputDrafts["session-a"]).toBe(
        "look at this ![](blob:local-preview)",
      );
      expect(store().inputDrafts["session-b"]).toBe("B's own words");
    });

    it("binds an attachment dropped after the switch to the draft now on screen", async () => {
      store().activeSessionId = "session-a";
      mockApiUploadFile.mockImplementation(async () => makeUpload("att-2", "second.png"));
      const { rerender } = render(element({ uploadEnabled: true }));

      beginUpload("first ![](blob:one)");
      store().activeSessionId = "session-b";
      rerender(element({ uploadEnabled: true }));

      // The composer shows B's document after the switch, so a file dropped
      // now lands in B — its placeholder and settle must bind to B.
      await act(async () => {
        fireEvent.drop(screen.getByTestId("editor-content"), {
          dataTransfer: { files: [new File(["x"], "second.png", { type: "image/png" })] },
        });
        await Promise.resolve();
      });

      const addUpload = (
        useChatStore.getState() as unknown as {
          addInputDraftUpload: ReturnType<typeof vi.fn>;
        }
      ).addInputDraftUpload;
      expect(addUpload).toHaveBeenCalledWith(
        "session-b",
        expect.objectContaining({ status: "uploading", filename: "second.png" }),
      );
      expect(addUpload).not.toHaveBeenCalledWith("session-a", expect.anything());
    });

    it("sends the draft the user switched to, never the source session's document", () => {
      store().activeSessionId = "session-a";
      store().inputDrafts["session-b"] = "B's own words";
      const onSend = vi.fn();
      const { rerender } = render(element({ onSend }));

      beginUpload("A's words ![](blob:one)");
      store().activeSessionId = "session-b";
      rerender(element({ onSend }));

      // The uploading node belonged to A's document and does not travel into
      // B; the switch already adopted B, so nothing about A's transfer gates
      // or redirects a submit from here.
      editorState.uploadingNodes = [];
      act(() => {
        latestEditorOptions.current?.onUpdate?.({ editor: editorInstance.current });
      });
      act(() => {
        capturedExtOptions.current?.onSubmitRef?.current?.();
      });

      expect(onSend).toHaveBeenCalledTimes(1);
      expect(onSend.mock.calls[0]![0]).toBe("B's own words");
    });

    it("clears the source upload row even when both drafts hold the same text", () => {
      // A placeholder renders to nothing, so A's serialized document (row
      // included) can be identical to B's draft. The adopt must still replace
      // the document, or the unrelated session keeps showing A's upload row.
      store().activeSessionId = "session-a";
      store().inputDrafts["session-b"] = "same text";
      const { rerender } = render(element());

      beginUpload("same text");
      mockSetContent.mockClear();
      store().activeSessionId = "session-b";
      rerender(element());

      expect(mockSetContent).toHaveBeenCalledWith("same text", expect.anything());
      expect(editorState.markdown).toBe("same text");
      expect(store().inputDrafts["session-b"]).toBe("same text");
    });

    it("loads the target draft even though the value-sync guard skips it", () => {      store().activeSessionId = "session-a";
      store().inputDrafts["session-b"] = "B's own words";
      const { rerender } = render(element());

      beginUpload("uploading ![](blob:local-preview)");
      store().activeSessionId = "session-b";
      rerender(element());

      // Guard 0 blocks the synchronized `value` while the upload runs — and it
      // CONSUMES the change (lastSyncedValueRef advances before the guard), so
      // nothing re-applies it later. The imperative adopt in the switch effect
      // is what actually lands B.
      expect(mockSetContent).toHaveBeenCalledWith(
        "B's own words",
        expect.anything(),
      );
    });
  });

  it("does not strand the last keystrokes when a lazy session create re-keys the draft mid-compose", () => {
    // First send / first upload in a New Chat flips activeSessionId null → uuid
    // under a live editor. Those bytes were typed in the New Chat slot, so they
    // must land there, not be dropped or filed under the new session.
    const { rerender } = render(element());
    type("creating a session with this");

    store().activeSessionId = "session-new";
    rerender(element());

    expect(store().inputDrafts["__new__"]).toBe("creating a session with this");
    expect(store().inputDrafts["session-new"]).toBeUndefined();
  });
});
