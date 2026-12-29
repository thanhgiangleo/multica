"use client";

import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { useQuery } from "@tanstack/react-query";
import { toast } from "sonner";
import { cn } from "@multica/ui/lib/utils";
import { Button } from "@multica/ui/components/ui/button";
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from "@multica/ui/components/ui/popover";
import { Tooltip, TooltipTrigger, TooltipContent } from "@multica/ui/components/ui/tooltip";
import { Check, ChevronDown, Flag } from "@multica/ui/icons";
import type { ChatMessage, ChatMessageTriageState } from "@multica/core/types";
import { chatMessageTriageOptions } from "@multica/core/chat/queries";
import type { ChatAnnotationPagesSource } from "./use-chat-annotations";
import {
  useFlagChatMessage,
  useHandleAllOpenChatMessages,
  useHandleChatMessage,
  useUnflagChatMessage,
} from "@multica/core/chat/mutations";
import { useLocale, useT } from "../../i18n";

/**
 * Read-but-unhandled triage for chat replies.
 *
 * Why this exists next to the read cursor: `chat_session.last_read_at` answers
 * "has this been shown", one bit for a whole conversation. A reader who opens a
 * conversation, sees three replies that each ask for something, and gets pulled
 * away comes back to a chat where all three look read and none look pending.
 * The decision is therefore stored per reply and per reader on
 * `chat_message_user_state`, and these components are the only surface for it.
 *
 * Three states, two stored timestamps:
 *   flagged ∧ ¬handled → needs action (the open queue)
 *   handled            → done
 *   neither            → undecided, which is also the absence of a row
 *
 * Keeping "neither" addressable is the reason a row survives clearing a flag:
 * otherwise a reader who flagged a reply, looked again and let it go would be
 * indistinguishable from one who never opened the chat — and every read reply
 * would have to be treated as potential work.
 *
 * The stored states are the caller's own (the API is creator-scoped), so two
 * members in the same workspace never see each other's markers.
 */

/** Per-session decisions, shared with every reply row under one provider. */
interface ChatTriageContextValue {
  sessionId: string | null;
  byMessageId: Map<string, ChatMessageTriageState>;
}

const ChatTriageContext = createContext<ChatTriageContextValue | null>(null);

/**
 * Shares one session's decisions with every reply row below it.
 *
 * Mounted at the conversation pane rather than the app root: the list is
 * remounted per session, and a provider higher up would keep the previous
 * session id for a frame and paint its markers on the new conversation.
 */
export function ChatTriageProvider({
  sessionId,
  children,
}: {
  sessionId: string | null | undefined;
  children: React.ReactNode;
}) {
  const { data } = useQuery({
    ...chatMessageTriageOptions(sessionId ?? ""),
    enabled: !!sessionId,
  });
  const value = useMemo<ChatTriageContextValue>(
    () => ({
      sessionId: sessionId ?? null,
      byMessageId: new Map(
        (data?.states ?? []).map((state) => [state.chat_message_id, state]),
      ),
    }),
    [data, sessionId],
  );
  return <ChatTriageContext.Provider value={value}>{children}</ChatTriageContext.Provider>;
}

/** The row's decision, or null when nothing is stored (never touched / not loaded). */
export function useMessageTriageState(messageId: string): ChatMessageTriageState | null {
  const context = useContext(ChatTriageContext);
  return context?.byMessageId.get(messageId) ?? null;
}

function useTriageSessionId(): string | null {
  return useContext(ChatTriageContext)?.sessionId ?? null;
}

/**
 * Whether this subtree is inside a chat session that can carry triage.
 *
 * False in the agent-builder conversation, which reuses the same message list
 * over a chat session that has no triage surface. Callers use it to skip
 * rendering an otherwise-empty action strip rather than to change behaviour.
 */
export function useHasTriageSession(): boolean {
  return useTriageSessionId() !== null;
}

/**
 * Jump channel between the outstanding-reply bar (above the transcript) and the
 * message list (inside it).
 *
 * The bar renders as a sibling of the list in both layouts, so a click cannot
 * reach Virtuoso directly. The provider holds one pending target; the list
 * consumes it once, scrolls that row to the middle of the viewport and flashes
 * it, so a reader who came from the bar can see which reply they landed on.
 *
 * `nonce` lets the same reply be jumped to twice in a row: the list keys its
 * effect on the target object, and a repeat click must still re-scroll after
 * the reader has scrolled away in between.
 */
export interface ChatTriageJumpTarget {
  messageId: string;
  nonce: number;
  /** The conversation this jump was requested in. */
  sessionId: string | null;
}

interface ChatTriageJumpValue {
  jumpToMessage: (messageId: string) => void;
  target: ChatTriageJumpTarget | null;
}

const ChatTriageJumpContext = createContext<ChatTriageJumpValue | null>(null);

/**
 * How many older pages one jump may pull before giving up.
 *
 * The queue only holds replies in this conversation, so a target normally sits
 * a handful of pages back. The cap is for a server that keeps answering
 * `has_more: true` without advancing: without it one click could fetch until
 * the tab runs out of memory.
 */
const TRIAGE_JUMP_MAX_PAGES = 50;

/**
 * The sessionId lets the provider drop a jump as soon as the reader switches
 * conversations. Without it a click made in one chat could survive the switch
 * and scroll (or load history for) the next one.
 *
 * A target older than the loaded window is not an error: the provider walks
 * the session's own message pages (the same cache the transcript reads) until
 * the reply appears, then hands the list a target that is guaranteed present.
 * Loading here rather than in the list means the queue owns the request, so a
 * click that moves the reader away (or into another conversation) can stop
 * cleanly instead of leaving a toast for a reply nobody is looking at.
 */
export function ChatTriageJumpProvider({
  sessionId = null,
  source,
  children,
}: {
  sessionId?: string | null;
  source?: ChatAnnotationPagesSource | null;
  children: React.ReactNode;
}) {
  const { t } = useT("chat");
  const pages = source?.pages;
  const fetchNextPage = source?.fetchNextPage;
  const [target, setTarget] = useState<ChatTriageJumpTarget | null>(null);
  // The latest click wins: a slower earlier request must not move the reader
  // after they picked a different row or switched conversations.
  const requestRef = useRef(0);
  const sessionRef = useRef(sessionId);
  const pagesRef = useRef(pages);
  useEffect(() => {
    pagesRef.current = pages;
  }, [pages]);
  useEffect(() => {
    sessionRef.current = sessionId;
  }, [sessionId]);
  // Switching conversations discards any target. Clearing here (rather than
  // only filtering during render) means switching away and back cannot revive
  // a jump the reader already abandoned.
  useEffect(() => {
    requestRef.current += 1;
    setTarget(null);
  }, [sessionId]);
  // Leaving the surface invalidates any load still in flight, so a failure
  // cannot toast after the reader has closed the chat.
  useEffect(() => () => { requestRef.current += 1; }, []);

  const pagesContain = useCallback(
    (messageId: string) =>
      (pagesRef.current ?? []).some((page) =>
        page.messages.some((message) => message.id === messageId),
      ),
    [],
  );

  const jumpToMessage = useCallback(
    (messageId: string) => {
      requestRef.current += 1;
      const request = requestRef.current;
      const requestedSession = sessionId;
      const isCurrent = () =>
        requestRef.current === request && sessionRef.current === requestedSession;

      const settle = (next: ChatTriageJumpTarget) => {
        if (!isCurrent()) return;
        setTarget(next);
      };

      if (pagesContain(messageId)) {
        settle({ messageId, nonce: request, sessionId: requestedSession });
        return;
      }

      void (async () => {
        for (let page = 0; page < TRIAGE_JUMP_MAX_PAGES; page++) {
          if (!isCurrent()) return;
          const pages = pagesRef.current ?? [];
          const lastPage = pages[pages.length - 1];
          if (pages.length > 0 && !(lastPage?.has_more && lastPage.next_cursor)) {
            // The whole conversation is loaded and the reply is not in it.
            if (isCurrent()) toast.error(t(($) => $.message_list.triage_not_loaded));
            return;
          }
          try {
            if (!fetchNextPage) return;
            const result = await fetchNextPage({ cancelRefetch: false });
            if (!isCurrent()) return;
            if (result.isFetchNextPageError) throw new Error("Unable to load older messages");
            pagesRef.current = result.data?.pages;
          } catch {
            if (isCurrent()) toast.error(t(($) => $.message_list.triage_load_failed));
            return;
          }
          if (pagesContain(messageId)) {
            settle({ messageId, nonce: request, sessionId: requestedSession });
            return;
          }
        }
        if (isCurrent()) toast.error(t(($) => $.message_list.triage_not_loaded));
      })();
    },
    [fetchNextPage, pagesContain, sessionId, t],
  );

  // A target from another conversation is inert immediately (during render,
  // before child effects run), not one render later.
  const activeTarget = target?.sessionId === sessionId ? target : null;
  const value = useMemo<ChatTriageJumpValue>(
    () => ({ jumpToMessage, target: activeTarget }),
    [jumpToMessage, activeTarget],
  );
  return <ChatTriageJumpContext.Provider value={value}>{children}</ChatTriageJumpContext.Provider>;
}

/** The pending jump, or null when nothing asked the list to move. */
export function useChatTriageJumpTarget(): ChatTriageJumpTarget | null {
  return useContext(ChatTriageJumpContext)?.target ?? null;
}

/** The bar's jump trigger; null outside the provider (agent builder). */
function useChatTriageJump(): ((messageId: string) => void) | null {
  return useContext(ChatTriageJumpContext)?.jumpToMessage ?? null;
}

/** "Done 14:19" caption, or just "Done" when the server sent no timestamp. */
function formatHandledAt(value: string | undefined, locale: string): string | null {
  if (!value) return null;
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return null;
  return date.toLocaleTimeString(locale, { hour: "2-digit", minute: "2-digit" });
}

/**
 * "Needs action" chip in the reply's footer.
 *
 * Amber rather than red: this is the reader's own reminder, not a failure. The
 * icon repeats the meaning so the chip still reads in grayscale.
 */
export function TriageFlagChip({ className }: { className?: string }) {
  const { t } = useT("chat");
  return (
    <span
      className={cn(
        "inline-flex shrink-0 items-center gap-1 rounded-sm border border-warning/50 bg-warning/20 px-1.5 py-px text-micro font-semibold text-foreground",
        className,
      )}
    >
      <Flag className="size-2.5 text-priority-high" aria-hidden="true" />
      {t(($) => $.message_list.triage_needs_action)}
    </span>
  );
}

/**
 * "Done 14:19" caption.
 *
 * Muted on purpose: a handled reply is history, and one that announces its
 * completeness competes with the replies that still need the reader.
 */
export function TriageHandledCaption({ value }: { value?: string }) {
  const { t } = useT("chat");
  const locale = useLocale();
  const time = formatHandledAt(value, locale);
  return (
    <span className="inline-flex shrink-0 items-center gap-1 text-micro text-faint-foreground">
      <Check className="size-2.5 text-success" aria-hidden="true" />
      {time
        ? t(($) => $.message_list.triage_handled_at, { time })
        : t(($) => $.message_list.triage_handled)}
    </span>
  );
}

/**
 * The two per-reply actions: flag/unflag and mark-done.
 *
 * Hidden until the row is hovered or focused on a hover-capable pointer, and
 * always visible on touch — the same split the thread list uses, because a
 * phone can never reach a hover strip.
 *
 * Both buttons stay mounted while their mutation is in flight (disabled rather
 * than removed), so the footer does not jump under the cursor mid-tap.
 */
export function TriageActions({
  messageId,
  state,
  className,
}: {
  messageId: string;
  state: ChatMessageTriageState | null;
  className?: string;
}) {
  const { t } = useT("chat");
  const sessionId = useTriageSessionId();
  const flag = useFlagChatMessage();
  const unflag = useUnflagChatMessage();
  const handle = useHandleChatMessage();

  // No session means no provider above this row (the agent-builder conversation
  // renders the same list without chat sessions). Triage is a chat-session
  // concept, so the actions simply do not exist there.
  if (!sessionId) return null;

  const flagged = !!state?.flagged;
  const handled = !!state?.handled;
  const pending = flag.isPending || unflag.isPending || handle.isPending;
  const vars = { sessionId, messageId };
  const flagLabel = flagged
    ? t(($) => $.message_list.triage_unflag)
    : t(($) => $.message_list.triage_flag);
  const handleLabel = t(($) => $.message_list.triage_handle);

  return (
    <span
      className={cn(
        "inline-flex shrink-0 items-center gap-0.5 transition-opacity [@media(hover:hover)]:opacity-0 [@media(hover:hover)]:group-hover/msg:opacity-100 [@media(hover:hover)]:group-focus-within/msg:opacity-100",
        className,
      )}
    >
      <Tooltip>
        <TooltipTrigger
          render={
            <Button
              variant="ghost"
              size="icon-xs"
              disabled={pending}
              aria-pressed={flagged}
              aria-label={flagLabel}
              className={cn(
                "hover:text-foreground",
                flagged ? "text-priority-high" : "text-faint-foreground",
              )}
              onClick={() => (flagged ? unflag : flag).mutate(vars)}
            />
          }
        >
          <Flag className={cn("size-3", flagged && "fill-current")} />
        </TooltipTrigger>
        <TooltipContent side="top">{flagLabel}</TooltipContent>
      </Tooltip>
      <Tooltip>
        <TooltipTrigger
          render={
            <Button
              variant="ghost"
              size="icon-xs"
              disabled={pending}
              aria-pressed={handled}
              aria-label={handleLabel}
              className={cn(
                "hover:text-foreground",
                handled ? "text-success" : "text-faint-foreground",
              )}
              onClick={() => handle.mutate(vars)}
            />
          }
        >
          <Check className="size-3" />
        </TooltipTrigger>
        <TooltipContent side="top">{handleLabel}</TooltipContent>
      </Tooltip>
    </span>
  );
}

/**
 * One-line preview of the reply a queue row points at.
 *
 * Whitespace is folded so a multi-paragraph answer stays one row; the queue is
 * a pointer, not a reader. A reply outside the loaded pages still gets a row:
 * the provider loads the intervening history when the reader picks it, so the
 * snippet is only a preview and the click is what resolves it.
 */
function triageSnippet(message: ChatMessage | undefined, fallback: string): string {
  const text = message?.content.replace(/\s+/g, " ").trim() ?? "";
  if (!text) return fallback;
  return text.length > 90 ? `${text.slice(0, 90)}…` : text;
}

/**
 * Session-level bar under the header: how many replies are waiting, and one
 * action that discharges them all.
 *
 * The count is the trigger for a queue of the outstanding replies, the same
 * way a pinned-items strip opens its list: each row shows when it was flagged
 * and the first line of the reply, and picking one scrolls the transcript to
 * that reply and flashes it. The bar itself is still the only chrome a
 * conversation with nothing pending carries none of.
 *
 * Rendered only while something is outstanding. The bulk action is the escape
 * hatch for a reader who saw the batch and owes nothing on any of it — which is
 * also what keeps a stale flag from becoming permanent noise.
 */
export function ChatTriageBar({ sessionId, source }: {
  sessionId: string | null | undefined;
  source?: ChatAnnotationPagesSource | null;
}) {
  const { t, i18n } = useT("chat");
  const locale = i18n.resolvedLanguage ?? i18n.language;
  const { data } = useQuery({
    ...chatMessageTriageOptions(sessionId ?? ""),
    enabled: !!sessionId,
  });
  const pages = source?.pages;
  const handleAll = useHandleAllOpenChatMessages();
  const jumpToMessage = useChatTriageJump();
  const [open, setOpen] = useState(false);
  const openCount = data?.open_count ?? 0;

  const messages = useMemo(
    () => [...(pages ?? [])].reverse().flatMap((page) => page.messages),
    [pages],
  );
  const byId = useMemo(() => new Map(messages.map((message) => [message.id, message])), [messages]);
  // Newest flag first: the reply that just arrived is the one the reader most
  // likely means. Replies missing from the loaded pages sort last.
  const ordered = useMemo(() => {
    const order = new Map(messages.map((message, index) => [message.id, index]));
    return [...(data?.states ?? [])]
      .filter((state) => state.flagged && !state.handled)
      .sort(
        (a, b) =>
          (order.get(a.chat_message_id) ?? Number.MAX_SAFE_INTEGER) -
          (order.get(b.chat_message_id) ?? Number.MAX_SAFE_INTEGER),
      );
  }, [data, messages]);

  if (!sessionId || openCount === 0) return null;

  const flaggedAtLabel = (value: string | undefined): string | null => {
    if (!value) return null;
    const date = new Date(value);
    if (Number.isNaN(date.getTime())) return null;
    return date.toLocaleString(locale, {
      month: "short",
      day: "numeric",
      hour: "2-digit",
      minute: "2-digit",
    });
  };

  return (
    <div className="flex shrink-0 items-center gap-2 border-b border-warning/30 bg-warning/15 px-4 py-1.5">
      <Popover open={open} onOpenChange={setOpen}>
        <PopoverTrigger
          render={
            <button
              type="button"
              className="inline-flex min-w-0 items-center gap-1.5 text-left text-label text-foreground hover:underline"
            />
          }
        >
          <Flag className="size-3 shrink-0 text-priority-high" aria-hidden="true" />
          <span className="min-w-0 truncate">
            {t(($) => $.window.triage_bar, { count: openCount })}
          </span>
          <ChevronDown className="size-3 shrink-0 text-muted-foreground" aria-hidden="true" />
        </PopoverTrigger>
        <PopoverContent align="start" className="w-96 max-w-[calc(100vw-2rem)] p-1">
          <div className="px-2 py-1 text-caption font-medium text-muted-foreground">
            {t(($) => $.window.triage_list_title)}
          </div>
          <div className="max-h-80 overflow-y-auto">
            {ordered.map((state) => {
              const message = byId.get(state.chat_message_id);
              const at = flaggedAtLabel(state.flagged_at);
              return (
                <button
                  key={state.chat_message_id}
                  type="button"
                  onClick={() => {
                    jumpToMessage?.(state.chat_message_id);
                    setOpen(false);
                  }}
                  className="flex w-full flex-col gap-0.5 rounded-sm px-2 py-1.5 text-left hover:bg-muted/60 focus-visible:bg-muted/60 focus-visible:outline-hidden"
                >
                  <span className="truncate text-label text-foreground">
                    {triageSnippet(message, t(($) => $.window.triage_list_unknown))}
                  </span>
                  {at ? (
                    <span className="text-caption text-muted-foreground">{at}</span>
                  ) : null}
                </button>
              );
            })}
          </div>
        </PopoverContent>
      </Popover>
      <span className="flex-1" />
      <Button
        variant="ghost"
        size="xs"
        disabled={handleAll.isPending}
        className="shrink-0 text-muted-foreground hover:text-foreground"
        onClick={() => handleAll.mutate(sessionId)}
      >
        {t(($) => $.window.triage_handle_all)}
      </Button>
    </div>
  );
}

/**
 * Header count chip — the only triage affordance visible while the reader is
 * scrolled away from the flagged reply itself.
 */
export function ChatTriageHeaderChip({ sessionId }: { sessionId: string | null | undefined }) {
  const { t } = useT("chat");
  const { data } = useQuery({
    ...chatMessageTriageOptions(sessionId ?? ""),
    enabled: !!sessionId,
  });
  const openCount = data?.open_count ?? 0;
  if (!sessionId || openCount === 0) return null;
  return (
    <span className="inline-flex shrink-0 items-center gap-1 rounded-sm border border-warning/50 px-1.5 py-px text-micro font-medium text-foreground">
      <Flag className="size-2.5 text-priority-high" aria-hidden="true" />
      {t(($) => $.window.triage_chip, { count: openCount })}
    </span>
  );
}

/**
 * Left rail on a flagged reply: a 2px amber edge in the gutter beside the row, so the reply is
 * findable while scrolling past it without reading a word.
 */
export function TriageRail() {
  return (
    <span
      aria-hidden="true"
      className="absolute inset-y-1.5 -left-3 w-0.5 rounded-full bg-warning"
    />
  );
}